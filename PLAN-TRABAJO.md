# Plan de trabajo — Integración Cuadra POS ↔ SAP Business One

**Proyecto:** Cuadra POS + SAP B1 Service Layer  
**Versión del plan:** 1.1  
**Última actualización:** 2026-07-24  
**Documentación técnica relacionada:** `SAP-INTEGRATION.md`, `SAP-WEBHOOK-EXAMPLES.md`

---

## 1. Objetivo

Nuestro objetivo es sincronizar las operaciones de venta y postventa entre **Cuadra POS** y **SAP Business One**, de forma que:

- Las ventas que cobremos en caja se reflejen en SAP en el orden documental correcto.
- Las devoluciones y notas de crédito que gestionemos en SAP (o logística) estén disponibles en Cuadra para consulta, inventario y aplicación en caja.
- Tratemos a SAP como la **fuente de verdad** para documentos fiscales y de inventario; Cuadra ejecutará reglas predefinidas y no crearemos documentos “libres” sin base.

---

## 2. Alcance

### Incluido

| Área | Descripción |
|------|-------------|
| Exportación ventas | Pedido (OV) → Factura (reserva o normal) → Pagos |
| Importación postventa | Devoluciones (`/Returns`) y notas de crédito (`/CreditNotes`) |
| Importación logística | Notas de entrega SAP (`/DeliveryNotes`) → `deliveries` (webhook `delivery-notes`) |
| Maestros | Sucursales, almacenes, centros de costo, productos, UDM (import) |
| Configuración | Panel admin: credenciales, activación del plugin, prueba de conexión |
| Escenarios POS | Escenario 1 (factura en reserva) y Escenario 2 (OV → NE → factura) |
| Trazabilidad | Estado de sincronización por documento (`sap_sync_states`, campos `sap_*`) |

### Fuera de alcance (esta fase)

- Módulo de compras Cuadra ↔ SAP.
- Creación de notas de entrega desde el POS (las NE viven en SAP; Cuadra las **importa**).
- Contabilidad manual desde pantallas ERP (el POS generará asientos en servidor al facturar/cobrar).

---

## 3. Actores y sistemas

| Actor / sistema | Rol |
|-----------------|-----|
| Cajero / supervisor POS | Crea pedido, cobra, aplica NC en caja |
| Administrador | Configura integración SAP, ejecuta importaciones/webhooks |
| Cuadra POS (frontend) | UI de caja; solo rutas `/api/pos` y catálogo |
| business-api | Orquestación, validaciones, Kafka, Service Layer |
| SAP B1 Service Layer | Documentos oficiales (Orders, Invoices, DeliveryNotes, Returns, CreditNotes, IncomingPayments) |
| Logística / almacén (SAP) | Emite DeliveryNotes; Cuadra las importa vía webhook `delivery-notes` |

---

## 4. Flujos de negocio (resumen)

```mermaid
flowchart TB
    subgraph F1["F1 — Venta estándar Cuadra → SAP"]
        P1[Pedido POS]
        F1A[Factura]
        PG1[Pagos]
        P1 --> F1A --> PG1
    end

    subgraph F2["F2 — Postventa SAP → Cuadra"]
        DEV[Devolución SAP]
        NC[Nota de crédito SAP]
        DEV --> NC
    end

    subgraph F3["F3 — Retail escenario 2"]
        OV[Orden de venta]
        NE[Nota de entrega SAP]
        FAC[Factura POS]
        OV --> NE --> FAC
    end

    subgraph F4["F4 — Reentrega tras devolución"]
        D4[Devolución]
        NE2[NE reentrega]
        OV2[Nueva OV]
        D4 --> NE2 --> OV2
    end
```

---

## 5. Requerimientos funcionales por flujo

### F1 — Integración Cuadra → SAP: Pedido → Factura en reserva → Pagos

**Descripción:** Al completar el cobro en POS, debemos enviar a SAP la cadena de documentos de venta, respetando dependencias y tipo de factura según cliente y escenario.

| ID | Requerimiento | Prioridad | Estado |
|----|---------------|-----------|--------|
| RF-F1-01 | Tras un cobro exitoso en POS, debemos encolar la exportación de pedido, factura y pagos (excepto métodos internos: crédito cliente, NC aplicada). | Alta | Implementado |
| RF-F1-02 | Debemos exportar el pedido local a SAP como **Order** (`POST /Orders`) y persistir `sap_doc_entry`, `sap_doc_number` en `sales_orders`. | Alta | Implementado |
| RF-F1-03 | Solo podemos exportar la factura si el pedido ya tiene sync exitoso; en SAP debe referenciar la OV (`BaseEntry`). | Alta | Implementado |
| RF-F1-04 | Para cliente **contado (CON)**: factura normal sin reserva; cobro (efectivo, transferencia, tarjeta) en el mismo `POST /Invoices`. | Alta | Implementado |
| RF-F1-05 | Para cliente **crédito (CRE)**: factura de **reserva**; pagos posteriores como **IncomingPayments** vinculados a la factura. | Alta | Implementado |
| RF-F1-06 | En escenario POS **1**: factura local marcada como reserva (`is_reserve`), alineada con `ReserveInvoice` en SAP. | Alta | Implementado |
| RF-F1-07 | Antes de cobrar, si SAP está activo, debemos validar que el cliente tenga **CardCode** (`thirds.code`) y cada línea tenga **SKU** mapeable a ItemCode SAP. | Alta | Implementado |
| RF-F1-08 | Debemos exportar lotes y series en líneas como `BatchNumbers` / `SerialNumbers`; si faltan en factura, heredar del pedido. | Media | Implementado |
| RF-F1-09 | Debemos permitir al usuario consultar el estado de sync por documento (`GET /api/sap-sync/:table/:id` o equivalente en respuesta POS). | Media | Implementado |
| RF-F1-10 | Debemos reintentar automáticamente si la factura se exporta antes de que termine la OV (defer en worker). | Media | Implementado |

**Criterios de aceptación F1**

1. Verificamos que, en venta contado escenario 1, en SAP existan OV + factura pagada (o con medios en mismo POST) sin IncomingPayment separado innecesario.
2. Verificamos que, en venta crédito, en SAP existan OV + factura reserva + IncomingPayment(s) con montos correctos.
3. Confirmamos `sap_sync_states.sync_status = success` para pedido, factura y pagos exportados.
4. Bloqueamos el cobro con mensaje claro si falta CardCode o SKU.

---

### F2 — Webhooks e importación: Devoluciones y notas de crédito (SAP → Cuadra)

**Descripción:** Debemos poder buscar e importar a Cuadra los documentos de postventa creados o gestionados en SAP, para alimentar POS y operaciones locales.

| ID | Requerimiento | Prioridad | Estado |
|----|---------------|-----------|--------|
| RF-F2-01 | Debemos exponer webhook para **devoluciones**: slug `returns`, recurso SAP `/Returns`, import a `return_requests`. | Alta | Implementado |
| RF-F2-02 | Debemos exponer webhook para **notas de crédito**: slug `credit-notes`, recurso `/CreditNotes`, import a `credit_notes`. | Alta | Implementado |
| RF-F2-03 | Debemos permitir **búsqueda** OData por fecha, cliente, DocEntry (`GET .../search` con `$filter`, `$top`). | Alta | Implementado |
| RF-F2-04 | Debemos permitir **import/actualización** por DocEntry (`POST ...?action=update`), modo async (202) o sync (`?sync=true`) para pruebas. | Alta | Implementado |
| RF-F2-05 | Al importar NC, debemos vincular `invoice_id` local cuando la línea SAP referencia factura (`BaseType` / `BaseEntry`). | Alta | Implementado |
| RF-F2-06 | Al importar devolución, debemos persistir flags `returns_product` y `needs_redelivery` según datos SAP. | Media | Implementado |
| RF-F2-07 | Debemos resolver cliente por `CardCode` = `thirds.code`; opcional auto-creación de cliente (`SAP_IMPORT_AUTO_CUSTOMERS`). | Media | Implementado |
| RF-F2-08 | Debemos validar centro de costo por línea (`CostingCode`) contra `cost_centers` activos y sucursal del documento. | Media | Implementado |
| RF-F2-09 | Debemos construir UI administrativa: pantalla para lanzar búsqueda/import y ver resultado (panel integración / webhooks). | Alta | Pendiente (frontend) |
| RF-F2-10 | Debemos definir job programado o proceso operativo para importar devoluciones/NC del día (sin depender solo de prueba manual). | Media | Pendiente (operación) |

**Criterios de aceptación F2**

1. Verificamos que `POST /api/sap/returns/{DocEntry}?action=update` crea o actualiza solicitud de devolución local con `sap_doc_entry`.
2. Verificamos que `POST /api/sap/credit-notes/{DocEntry}?action=update` crea o actualiza NC con vínculo a factura cuando aplica.
3. Confirmamos que la búsqueda por rango de fechas devuelve listado coherente con SAP (modo `sync=true` en QA).
4. Verificamos que el POS puede aplicar saldo de NC importada en cobro (método `credit_note`), sin duplicar documento en SAP desde caja.

---

### F3 — Pruebas e integración: ciclo venta + ciclo postventa

**Descripción:** Validaremos de punta a punta ambos sentidos de la integración y corregiremos desajustes operativos.

| ID | Requerimiento | Prioridad | Estado |
|----|---------------|-----------|--------|
| RF-F3-01 | **Caso venta:** debemos probar OV → Factura → Pagos en un ambiente con SAP demo y plugin activo. | Alta | Pendiente (QA) |
| RF-F3-02 | **Caso postventa:** debemos probar Devolución en SAP → import → NC en SAP → import; verificar datos en Cuadra. | Alta | Pendiente (QA) |
| RF-F3-03 | Debemos documentar matriz de pruebas (cliente CON/CRE, escenario 1/2, pago efectivo/tarjeta/transferencia). | Media | Pendiente |
| RF-F3-04 | Debemos verificar logs worker Kafka/BullMQ y tabla `sap_sync_states` ante fallos (reintento, error legible). | Media | Pendiente (QA) |
| RF-F3-05 | Ajustaremos mapeos o reglas de negocio detectadas en pruebas (sin cambiar alcance de fase). | Media | Según hallazgos |

**Criterios de aceptación F3**

1. Firmamos checklist de pruebas con al menos un caso exitoso por combinación crítica (CON + escenario 1, CRE + reserva + pago).
2. Verificamos que el caso devolución + NC importados sea visible en BD y utilizable desde POS o consulta de cliente.
3. Registramos incidencias con DocEntry SAP y `source_id` local para trazabilidad.

---

### F4 — Flujo logístico 2: Devolución → Nota de entrega → Orden de venta (reentrega)

**Descripción:** Cuando la devolución implique devolución física y eventual **reentrega**, debemos reflejar en SAP y Cuadra la cadena documental: retorno → movimiento/NE → nueva venta.

| ID | Requerimiento | Prioridad | Estado |
|----|---------------|-----------|--------|
| RF-F4-01 | Nuestro modelo local debe distinguir devolución física (`returns_product`) y necesidad de reentrega (`needs_redelivery`). | Alta | Implementado (modelo) |
| RF-F4-02 | Si hay devolución física sin reentrega, debemos exigir `location_id` para entrada a inventario al procesar en ERP local. | Alta | Implementado (ERP) |
| RF-F4-03 | El POS **no** creará notas de entrega; solo consumiremos estado de entrega externa cuando el escenario lo exija. | Alta | Implementado (regla) |
| RF-F4-04 | El import desde SAP de devoluciones debe alimentar flags de reentrega para que operación sepa si esperamos nueva OV/NE. | Media | Parcial (import) |
| RF-F4-05 | Debemos definir con negocio/SAP el procedimiento exacto en B1 (Return → Delivery → Order) y validarlo con un caso real. | Alta | Pendiente (negocio + QA) |
| RF-F4-06 | Si generamos nueva OV por reentrega en Cuadra, su export a SAP debe seguir las mismas reglas F1. | Media | Pendiente (según proceso) |

**Criterios de aceptación F4**

1. Acordamos documento de procedimiento operativo con almacén/SAP.
2. Ejecutamos un caso piloto: devolución con `needs_redelivery = true` deja trazabilidad y permite nueva venta según reglas POS.
3. Validamos que no se crean NE desde POS (regla crítica).

---

### F5 — Flujo alternativo de ventas: OV → Nota de entrega → Factura (Escenario 2 — Retail)

**Descripción:** En retail de alto volumen, facturaremos en caja **después** de confirmar la entrega física registrada fuera del POS.

| ID | Requerimiento | Prioridad | Estado |
|----|---------------|-----------|--------|
| RF-F5-01 | Al crear pedido POS, debemos asignar **escenario 2** por defecto salvo regla activa en `pos_scenario_rules` que fuerce escenario 1. | Alta | Implementado |
| RF-F5-02 | En escenario 2, debemos **prohibir** facturar/cobrar en POS sin confirmación previa de entrega externa. | Alta | Implementado (reglas) |
| RF-F5-03 | Tras entrega confirmada, debemos permitir factura **sin reserva** y exportar a SAP como factura normal. | Alta | Implementado |
| RF-F5-04 | No podemos modificar el escenario asignado a la OV **después** de creada la orden. | Alta | Implementado |
| RF-F5-05 | Debemos integrar el sistema que confirma NE: **import DeliveryNotes desde SAP** (`POST /api/sap/delivery-notes/{DocEntry}?action=update` → `deliveries`). | Alta | Implementado |
| RF-F5-06 | Capacitaremos al cajero: solo cobra cuando logística marcó entrega lista. | Baja | Pendiente |

**Criterios de aceptación F5**

1. Verificamos que un intento de cobro en escenario 2 sin entrega devuelve mensaje de regla claro al cajero.
2. Confirmamos que el cobro tras entrega genera factura no reserva y sync SAP exitoso (misma cadena F1).
3. Documentamos reglas en manual operativo de tienda.
4. Al crear/actualizar una DeliveryNote en SAP, el webhook upserta `deliveries` y relaciona OV (`BaseType 17`) / factura o devolución (`BaseType 15`).

---

## 6. Requerimientos funcionales transversales

| ID | Requerimiento | Prioridad | Estado |
|----|---------------|-----------|--------|
| RF-G-01 | Debemos poder activar/desactivar la integración desde panel (`is_enabled`); con plugin off, webhooks responden 503 y no procesamos cola. | Alta | Implementado |
| RF-G-02 | Guardamos credenciales SAP solo en BD (`sap_integration_settings`); prueba de conexión sin requerir plugin activo. | Alta | Implementado |
| RF-G-03 | Aplicamos permisos granulares: `sap.config_*`, `sap.webhook`, `sap.import`, `sap.export`, `sap.view_sync`. | Alta | Implementado |
| RF-G-04 | Importamos maestros: sucursales, almacenes, centros de costo, productos, UDM, pedidos y facturas históricas. | Media | Implementado |
| RF-G-05 | Mantenemos trazabilidad: `sap_doc_entry`, `sap_doc_number`, `sap_doc_data` en tablas de negocio. | Alta | Implementado |
| RF-G-06 | Procesamos de forma asíncrona vía Kafka (`cuadra.sap.webhook`, `export`, `import`); usamos modo síncrono solo para QA. | Alta | Implementado |
| RF-G-07 | Alineamos métodos de pago POS a centro de costo y configuración SAP (`GET /api/pos/payment-methods?detail=true`). | Media | Implementado |
| RF-G-08 | Exponemos indicador global `GET /api/sap/status` para UI (plugin activo). | Baja | Implementado |

---

## 7. Plan de trabajo por fases

### Fase 0 — Habilitación (prerrequisitos)

| # | Tarea | Responsable | Entregable |
|---|--------|-------------|------------|
| 0.1 | VPN/red: API alcanza Service Layer | Infra | Conectividad verificada |
| 0.2 | Kafka operativo (`KAFKA_BROKERS`, consumer on) | Infra / Dev | Consumer procesando |
| 0.3 | Migraciones BD + panel SAP configurado | Admin | `is_enabled`, credenciales OK |
| 0.4 | Maestros importados (productos, CC, sucursales, clientes con CardCode) | Admin / Funcional | Catálogo listo para POS |

---

### Fase 1 — Venta POS → SAP (F1 + F5)

| # | Tarea | RF | Estado |
|---|--------|-----|--------|
| 1.1 | Validar cobro escenario 1 + cliente CON | RF-F1-04, RF-F1-06 | QA |
| 1.2 | Validar cobro escenario 1 + cliente CRE + pagos | RF-F1-05 | QA |
| 1.3 | Validar escenario 2 con entrega externa simulada | RF-F5-02, RF-F5-03 | QA + negocio |
| 1.4 | Ajustar mapeos de pago (tarjeta, transferencia) si fallan en demo | RF-F1-04 | Según QA |
| 1.5 | Manual cajero: cuándo escenario 1 vs 2 | RF-F5-06 | Doc operativo |

**Hito Fase 1:** Logramos una venta real o demo completa en SAP con sync `success` en los tres documentos.

---

### Fase 2 — Postventa SAP → Cuadra (F2)

| # | Tarea | RF | Estado |
|---|--------|-----|--------|
| 2.1 | Probar búsqueda e import devoluciones (`returns`) | RF-F2-01, RF-F2-03 | QA |
| 2.2 | Probar búsqueda e import NC (`credit-notes`) | RF-F2-02, RF-F2-05 | QA |
| 2.3 | Verificar aplicación de NC en POS (`credit_note`) | RF-F2-04 (criterio) | QA |
| 2.4 | UI admin webhooks (buscar / importar / log) | RF-F2-09 | Frontend |
| 2.5 | Procedimiento diario de import (fecha del día) | RF-F2-10 | Operaciones |

**Hito Fase 2:** Tenemos NC importada visible y aplicable en caja; devolución importada con flags correctos.

---

### Fase 3 — Pruebas integrales y estabilización (F3)

| # | Tarea | RF | Estado |
|---|--------|-----|--------|
| 3.1 | Ejecutar matriz de pruebas venta (F3-01) | RF-F3-01 | QA |
| 3.2 | Ejecutar matriz postventa (F3-02) | RF-F3-02 | QA |
| 3.3 | Revisión de errores y reintentos | RF-F3-04 | Dev |
| 3.4 | Corrección de bugs priorizados | RF-F3-05 | Dev |
| 3.5 | Checklist firmado + acta de cierre fase | RF-F3-03 | PM / QA |

**Hito Fase 3:** Obtenemos sign-off funcional de integración ventas + postventa.

---

### Fase 4 — Logística inversa y reentrega (F4)

| # | Tarea | RF | Estado |
|---|--------|-----|--------|
| 4.1 | Workshop con almacén/SAP: cadena Return → NE → OV | RF-F4-05 | Negocio |
| 4.2 | Caso piloto import devolución con reentrega | RF-F4-04 | QA |
| 4.3 | Validar entrada inventario sin reentrega | RF-F4-02 | QA |
| 4.4 | Documentar flujo operativo F4 | RF-F4-05 | Funcional |

**Hito Fase 4:** Acordamos procedimiento F4 y documentamos un caso piloto.

---

## 8. Matriz de documentos

| Concepto negocio | Cuadra (tabla / concepto) | SAP Service Layer | Dirección principal |
|------------------|---------------------------|-------------------|---------------------|
| Pedido / OV | `sales_orders` | Orders | Cuadra → SAP |
| Factura | `invoices` | Invoices | Cuadra → SAP |
| Pago cliente | `payments` | IncomingPayments | Cuadra → SAP |
| Devolución | `return_requests` | Returns | SAP → Cuadra |
| Nota de crédito | `credit_notes` | CreditNotes | SAP → Cuadra (también Cuadra → SAP al procesar devolución) |
| Nota de entrega | `deliveries` / `delivery_lines` | DeliveryNotes (OT 15) | SAP → Cuadra (webhook `delivery-notes`) |
| Cliente | `thirds` | BusinessPartners | Bidireccional (código) |
| Producto | `products` | Items | SAP → Cuadra (maestro) |

---

## 9. Reglas de negocio críticas (no negociables)

1. **Tratamos a SAP como fuente de verdad** para documentos fiscales y de inventario oficial.
2. **No creamos notas de entrega desde el POS** ni decidimos contabilidad de forma autónoma.
3. **Exigimos base en toda cadena documental** (factura sobre OV, pago sobre factura, NC sobre factura cuando aplica).
4. **No modificamos el escenario POS** una vez asignado a la orden de venta.
5. **No permitimos cobro sin CardCode y SKU** si la integración SAP está activa.
6. **Con plugin desactivado**, no exportamos ni procesamos webhooks (fail-safe).

---

## 10. Riesgos y dependencias

| Riesgo | Impacto | Mitigación |
|--------|---------|------------|
| Sin VPN a SAP | Bloquea F1 y F2 | Infra + test-connection desde host API |
| Kafka caído | Export/import async no corre | Monitoreo + `?sync=true` solo QA |
| Clientes sin CardCode | Cobro bloqueado | Carga masiva / import BusinessPartners |
| NE externa no integrada | Escenario 2 no operable en producción | Webhook DeliveryNotes (`delivery-notes` → `deliveries`); migración `20260724120000` |
| Desfase NC en SAP vs Cuadra | Saldo incorrecto en caja | Import programado F2-10 |

---

## 11. Referencias técnicas

| Recurso | Ubicación |
|---------|-----------|
| Documentación integración | `SAP-INTEGRATION.md` (este repo y `bussiness-api/docs/`) |
| Ejemplos curl webhooks | `SAP-WEBHOOK-EXAMPLES.md` |
| Código export POS | `bussiness-api/src/services/sap/posSapExport.service.ts` |
| Código export SAP | `bussiness-api/src/services/sap/sapSyncHandlers.ts` |
| Código import | `bussiness-api/src/services/sap/sapImportService.ts` (`importDeliveries`) |
| Registry entidades | `bussiness-api/src/sap/plugin/sapEntityRegistry.ts` (`delivery-notes`) |
| Migración DN | `bussiness-api/migrations/20260724120000-create-delivery-notes-sap.js` |
| Reglas escenarios POS | `bussiness-api/src/config/pos-rules.config.ts` |