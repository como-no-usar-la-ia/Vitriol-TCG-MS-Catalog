# CLI - Command Line Interface

## Instalación

```bash
cd /home/desarrollador/ProyectoMagicTCG/microservices/catalog
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Comandos Disponibles

### serve - Iniciar Servidor HTTP

Inicia el servidor FastAPI.

```bash
catalog-service serve
```

**Opciones:**

| Opción | Default | Descripción |
|--------|---------|-------------|
| `--host` | `0.0.0.0` | Host para bindear |
| `--port` | `8001` | Puerto para escuchar |
| `--log-level` | `INFO` | Nivel de log |

**Ejemplos:**

```bash
# Default
catalog-service serve

# Custom host/port
catalog-service serve --host 127.0.0.1 --port 9000

# Debug mode
catalog-service serve --log-level DEBUG
```

**Con uvicorn directamente:**

```bash
uvicorn catalog_service.main:app --host 0.0.0.0 --port 8001 --reload
```

---

### import-catalog - Importar Catálogo

Importa el catálogo completo desde Scryfall a la base de datos.

```bash
catalog-service import-catalog
```

**Proceso:**

1. Conecta a PostgreSQL (usando `DATABASE_URL`)
2. Busca registro `game` con `code='mtg'`
3. Inicializa `ScryfallAdapter`
4. Descarga bulk data de Scryfall
5. Normaliza cartas a `CatalogCardData`
6. Ejecuta `bulk_upsert` con batch size de 1000
7. Muestra estadísticas

**Salida esperada:**

```
INFO:catalog_service.adapters.scryfall:Downloading bulk data from https://...
INFO:catalog_service.adapters.scryfall:Downloaded 24000 cards from Scryfall
INFO:catalog_service.adapters.scryfall:Normalized 23850 cards for catalog
INFO:catalog_service.db.repository:Processed 1000/23850 cards
INFO:catalog_service.db.repository:Processed 2000/23850 cards
...
INFO:catalog_service.db.repository:Created catalog item: Lightning Bolt (lea) #235
...
INFO:__main__:Import completed: 23850 created, 0 updated, 0 errors
```

**Tiempo:** ~5-10 minutos (depende de red)

**Prerrequisitos:**

- PostgreSQL corriendo
- Tabla `game` con registro `mtg`
- Conexión a internet (para Scryfall API)

---

### search - Buscar Cartas

Busca cartas por nombre en el catálogo local.

```bash
catalog-service search "Lightning Bolt"
```

**Opciones:**

| Opción | Descripción |
|--------|-------------|
| `QUERY` | Nombre o parte del nombre (required) |
| `--set-code` | Filtrar por código de set |

**Ejemplos:**

```bash
# Búsqueda __REDACTADO_PASSWORDS__
catalog-service search "Lightning Bolt"

# Con filtro de set
catalog-service search "Lightning Bolt" --set-code LEA

# Búsqueda parcial
catalog-service search "Bolt"

# Cartas específicas
catalog-service search "Black Lotus"
catalog-service search "Ancestral Recall"
```

**Salida esperada:**

```
Lightning Bolt (lea) #235 - common
Lightning Bolt (2ed) #235 - common
Lightning Bolt (3ed) #323 - common
Lightning Bolt (4ed) #324 - common
Lightning Bolt (lea) #235 - rare (foil)
...
```

**Sin resultados:**

```
INFO:__main__:No results found for: NonExistentCard
```

---

## Ejemplos de Uso

### Importación Inicial

```bash
# 1. Asegurar infraestructura corriendo
cd /home/desarrollador/ProyectoMagicTCG/infra
docker compose up -d

# 2. Activar venv del servicio
cd /home/desarrollador/ProyectoMagicTCG/microservices/catalog
source .venv/bin/activate

# 3. (Opcional) Configurar variables de entorno
export DATABASE_URL="postgresql://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg"

# 4. Importar catálogo
catalog-service import-catalog
```

### Verificación de Importación

```bash
# Buscar cartas conocidas
catalog-service search "Lightning Bolt"
catalog-service search "Black Lotus"
catalog-service search "Mox Jet"

# Buscar por set
catalog-service search "Counterspell" --set-code LEA
```

### Desarrollo con Auto-Reload

```bash
# Iniciar servidor con recarga automática
uvicorn catalog_service.main:app --reload --log-level debug
```

---

## Testing con Script de Prueba

Script adicional para pruebas rápidas:

```bash
python test_import.py [fetch|search|normalize]
```

**Comandos:**

```bash
# Probar normalización
python test_import.py normalize

# Probar búsqueda en Scryfall
python test_import.py search

# Listar tipos de bulk data
python test_import.py fetch
```

---

## Troubleshooting

### Error: Game 'mtg' not found

```
ERROR:catalog_service.main:Game 'mtg' not found in database
```

**Solución:** Asegurar que la tabla `game` tiene el registro MTG:

```sql
SELECT * FROM game WHERE code = 'mtg';

-- Si no existe, insertar:
INSERT INTO game (code, name, is_active)
VALUES ('mtg', 'Magic: The Gathering', true);
```

### Error: Connection refused

```
sqlalchemy.exc.OperationalError: connection refused
```

**Solución:** Verificar que PostgreSQL está corriendo:

```bash
docker ps | grep postgres
docker compose -f /home/desarrollador/ProyectoMagicTCG/infra/docker-compose.yml ps
```

### Error: Scryfall API timeout

```
httpx.ConnectTimeout: Connection timeout
```

**Causa:** Sin conexión a internet o Scryfall no responde.

**Solución:** Verificar conexión y probar manualmente:

```bash
curl https://api.scryfall.com/bulk-data
```

---

## Integración con Deployment

### Systemd Service

```ini
[Unit]
Description=MTCG Catalog Service
After=network.target postgresql.service

[Service]
Type=exec
User=mtcg
WorkingDirectory=/opt/mtcg/catalog
Environment="DATABASE_URL=postgresql://mtcg:pass@localhost:5432/mtcg"
Environment="NATS_URL=__REDACTADO_NATS_USER_PASS__//localhost:4222"
ExecStart=/opt/mtcg/catalog/.venv/bin/catalog-service serve
Restart=always

[Install]
WantedBy=multi-user.target
```

### Docker

```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY . .
RUN pip install -e .
CMD ["catalog-service", "serve"]
```

### Docker Compose

```yaml
services:
  catalog:
    build: ./microservices/catalog
    environment:
      DATABASE_URL: postgresql://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@postgres:5432/mtcg
      NATS_URL: __REDACTADO_NATS_USER_PASS__//nats:4222
    ports:
      - "8001:8001"
    depends_on:
      - postgres
      - nats
```
