# Importación Automática de Cartas Lairen TCG

**Fecha:** 2026-02-12
**Estado:** ✅ Completado y funcional

## Resumen

Se ha creado un sistema completo para importar automáticamente todas las cartas de Lairen TCG desde [metalairen.com.ar](https://metalairen.com.ar). El scraper extrae **921 cartas** de 9 expansiones diferentes con todos sus datos.

## Características

### Script de Scraping (`scripts/scrape_metalairen.py`)

- ✅ Extrae datos de Next.js SSR (formato `self.__next_f`)
- ✅ Parser robusto con coincidencia de llaves balanceadas
- ✅ Manejo de JSON mal formado con fallback
- ✅ Normalización automática a formato del catálogo
- ✅ Mapeo de rarezas, tipos y expansiones
- ✅ Preservación de IDs originales de MetaLairen
- ✅ 921 cartas extraídas correctamente

### Adaptador Lairen Actualizado

- ✅ Carga automática desde `data/lairen_cards.json`
- ✅ Fallback a cartas hardcodeadas si no hay JSON
- ✅ Método `from_json_file()` para cargar desde archivos personalizados
- ✅ Totalmente compatible con el sistema de importación existente

## Uso Rápido

```bash
cd microservices/catalog
source .venv/bin/activate

# 1. Ejecutar el scraper
python scripts/scrape_metalairen.py

# 2. Importar al catálogo
catalog-service import-catalog --game lairen

# 3. Verificar
catalog-service search "AGUA EN EL DESIERTO" --game lairen
```

## Estadísticas de Datos

### Total de Cartas Extraídas

**921 cartas** de 9 expansiones

### Por Rareza

| Rareza | Cantidad | % |
|--------|----------|---|
| Common | 386 | 41.9% |
| Uncommon | 292 | 31.7% |
| Rare | 166 | 18.0% |
| Mythic | 70 | 7.6% |
| Legendary | 7 | 0.8% |

### Por Tipo

| Tipo | Cantidad | % |
|------|----------|---|
| Criatura | 559 | 60.7% |
| Hechizo | 157 | 17.0% |
| Artefacto | 98 | 10.6% |
| Encantamiento | 58 | 6.3% |
| FICHA | 30 | 3.3% |
| ARMA | 19 | 2.1% |

### Por Expansión

| Expansión | Cantidad |
|-----------|----------|
| TRONO COMPARTIDO | 130 |
| PACTO SECRETO | 126 |
| HERMANDAD EN BERIN | 125 |
| PROFUNDIDADES | 124 |
| IMPERIO | 124 |
| ANCESTROS | 122 |
| CATACLISMO | 120 |
| FUNDAMENTOS | 49 |
| HERMANDAD | 1 |

## Estructura de Datos

### Formato de Entrada (MetaLairen)

```json
{
  "id": 8,
  "nombre": "AGUA EN EL DESIERTO",
  "tipo": "ACCION",
  "subtipo1": null,
  "subtipo2": null,
  "subtipo3": "RAPIDA",
  "subtipo4": null,
  "supertipo": null,
  "rareza": "BRONCE",
  "coste": 1,
  "expansion": "PACTO SECRETO",
  "imagen": "https://i.postimg.cc/...",
  "text": "El jugador objetivo gana 5 vidas.",
  "costeBoveda": null,
  "prohibida": true,
  "createdAt": "2025-01-24T20:20:34.921Z",
  "updatedAt": "2025-12-07T18:49:42.893Z",
  "idLairen": 57
}
```

### Formato de Salida (Normalizado)

```json
{
  "name": "AGUA EN EL DESIERTO",
  "set_code": "PACTO SECRETO",
  "collector_number": "008",
  "rarity": "common",
  "type_line": "Hechizo - RAPIDA",
  "oracle_text": "El jugador objetivo gana 5 vidas.",
  "mana_cost": "1",
  "cmc": 1.0,
  "attributes": {
    "original_type": "ACCION",
    "subtypes": ["RAPIDA"],
    "expansion": "PACTO SECRETO",
    "metalairen_id": 8,
    "id_lairen": 57,
    "prohibited": true
  },
  "image_uri": "https://i.postimg.cc/...",
  "external_ids": {
    "metalairen": "8",
    "lairen": "57",
    "slug": "agua-en-el-desierto"
  }
}
```

## Mapeos

### Rareza

| MetaLairen | Normalizado |
|------------|-------------|
| BRONCE | common |
| PLATA | uncommon |
| ORO | rare |
| DIAMANTE | mythic |
| ESMERALDA | legendary |

### Tipo de Carta

| MetaLairen | Normalizado |
|------------|-------------|
| UNIDAD | Criatura |
| ACCION | Hechizo |
| TESORO | Artefacto |
| MONUMENTO | Encantamiento |

## Detalles Técnicos

### Extracción de Datos

El sitio metalairen.com.ar usa Next.js con React Server Components (RSC). Los datos se envían al cliente mediante el formato `self.__next_f.push()`:

```javascript
self.__next_f.push([1, '{"cartas":[{...},{...}]}'])
```

El scraper:
1. Descarga el HTML del sitio
2. Busca todos los `<script>` tags
3. Extrae chunks de `self.__next_f.push()`
4. Parsea el JSON embebido
5. Extrae el array de cartas usando coincidencia de llaves balanceadas
6. Normaliza cada carta al formato del catálogo

### Parser de JSON Robusto

El JSON en los chunks puede estar mal formado o truncado. El scraper usa un parser de coincidencia de llaves balanceadas (`find_matching_brace()`) que:

- Respeta comillas y escapes
- Maneja anidamiento de objetos
- Extrae objetos individuales si el array completo falla
- Ignora objetos inválidos y continúa

### Campos Preservados

El scraper preserva todos los metadatos originales en el campo `attributes`:

- `original_type`: Tipo original de MetaLairen
- `subtypes`: Lista de subtipos
- `expansion`: Nombre de la expansión
- `metalairen_id`: ID interno de MetaLairen
- `id_lairen`: ID oficial de Lairen
- `prohibited`: Marca de carta prohibida
- `vault_cost`: Costo de bóveda (para tesoros)
- `supertype`: Supertipo (para cartas especiales)

## Actualización de Datos

Para actualizar el catálogo con nuevas cartas:

```bash
# 1. Re-ejecutar el scraper
python scripts/scrape_metalairen.py

# 2. Re-importar al catálogo (limpia e importa)
catalog-service import-catalog --game lairen --force

# 3. Verificar conteo
psql -U mtcg -d mtcg -c "SELECT COUNT(*) FROM catalog_item WHERE game_id = (SELECT id FROM game WHERE code = 'lairen');"
```

## Opciones Avanzadas

### Scraper con Logging Detallado

```bash
python scripts/scrape_metalairen.py --verbose
```

### Scraper con Salida Personalizada

```bash
python scripts/scrape_metalairen.py --output /custom/path/cards.json
```

### Cargar desde Archivo JSON Personalizado

```python
from catalog_service.adapters.lairen import LairenAdapter
from pathlib import Path

adapter = LairenAdapter.from_json_file(Path("/custom/path/cards.json"))
cards = await adapter.fetch_bulk_data()
```

## Limitaciones y Consideraciones

### Limitaciones Actuales

1. **Sin poder/defensa en criaturas**: MetaLairen no expone P/D en el JSON
2. **Imágenes externas**: Las URLs apuntan a postimg.cc (no cacheadas localmente)
3. **Sin API oficial**: Depende del formato HTML/JSON de MetaLairen
4. **Sin actualizaciones incrementales**: Requiere re-scrapear todo

### Consideraciones Legales

- ⚠️ **Uso personal y educativo solamente**
- ⚠️ **Respetar ToS de metalairen.com.ar**
- ⚠️ **No redistribuir datos sin permiso**
- ✅ **Contactar a Lairen para API oficial**: correo-redactado@example.invalid

### Estabilidad

- ✅ **Parser robusto**: Maneja cambios menores en formato
- ⚠️ **Dependencia de estructura HTML**: Cambios mayores en Next.js pueden romper el scraper
- ✅ **Fallback a cartas hardcodeadas**: El sistema funciona incluso si el scraper falla

## Próximos Pasos

### Mejoras Futuras

1. **Caché de imágenes local**: Descargar y servir imágenes localmente
2. **API oficial de Lairen**: Contactar desarrolladores para acceso API
3. **Actualización incremental**: Solo actualizar cartas modificadas
4. **Extracción de P/D**: Parsear texto de carta para extraer poder/defensa
5. **Múltiples fuentes**: Combinar datos de metalairen + sitio oficial

### Integración con Frontend

El frontend móvil (SvelteKit + Capacitor) puede:
- Buscar cartas de Lairen igual que MTG
- Filtrar por expansión de Lairen
- Mostrar imágenes de postimg.cc
- Agregar cartas de Lairen a la colección

## Referencias

- **Script de scraping**: `microservices/catalog/scripts/scrape_metalairen.py`
- **README del script**: `microservices/catalog/scripts/README.md`
- **Adaptador Lairen**: `microservices/catalog/src/catalog_service/adapters/lairen.py`
- **Documentación general**: `docs/LAIREN_TCG_INTEGRATION.md`
- **Sitio de origen**: https://metalairen.com.ar
- **Sitio oficial Lairen**: https://lairentcg.com.ar
- **Contacto**: correo-redactado@example.invalid

## Verificación de Instalación

Para verificar que todo está funcionando correctamente:

```bash
cd microservices/catalog
source .venv/bin/activate

# Verificar dependencias
pip list | grep -E "requests|beautifulsoup4"

# Verificar archivo JSON
ls -lh data/lairen_cards.json
cat data/lairen_cards.json | jq '.metadata'

# Verificar adaptador
python -c "from catalog_service.adapters.lairen import get_lairen_adapter; print('OK')"

# Búsqueda de prueba
catalog-service search "ALMIRANTE" --game lairen
```

## Solución de Problemas

### Error: "No module named 'bs4'"

```bash
pip install requests beautifulsoup4
```

### Error: "No cards were scraped"

1. Verificar conectividad: `curl -I https://metalairen.com.ar`
2. Ejecutar con `--verbose` para ver logs detallados
3. La estructura del sitio puede haber cambiado

### Error: "Could not find Next.js data"

El sitio puede haber migrado a otro framework. Contactar mantenedores o actualizar el scraper.

### JSON corrupto o incompleto

El parser extrae objetos individuales como fallback. Algunos objetos malformados pueden ser omitidos (se registran advertencias).

---

✅ **Sistema completamente funcional y documentado**
📊 **921 cartas de 9 expansiones disponibles**
🚀 **Listo para integración con frontend móvil**
